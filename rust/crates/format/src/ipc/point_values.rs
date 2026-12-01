use std::{io::Cursor, ops::Range, sync::Arc};

use arrow_array::{Array, BinaryArray, StringArray};
use arrow_buffer::Buffer;
use arrow_schema::{DataType, UnionMode};
use bytes::Bytes;
use prost::Message;
use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_types::{LogicalType, Result, ScalarType, Value};

use super::{ArrowFile, inspect_file_reserved, invalid};
use crate::data::{EncodedEvent, EventBatch, PutColumn};

#[derive(Clone, Message)]
pub struct PointValueIndex {
    #[prost(message, repeated, tag = "1")]
    columns: Vec<PointValueColumn>,
}

#[derive(Clone, Message)]
struct PointValueColumn {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(bool, tag = "2")]
    text: bool,
    #[prost(bytes = "bytes", repeated, tag = "3")]
    pages: Vec<Bytes>,
    #[prost(bool, tag = "4")]
    nullable: bool,
}

pub struct PointValue {
    pub range: Option<Range<u64>>,
    text: bool,
    nullable: bool,
}

impl PointValue {
    pub fn logical_type(&self) -> LogicalType {
        let ty = LogicalType::Scalar(if self.text { ScalarType::Utf8 } else { ScalarType::Binary });
        if self.nullable { ty.maybe() } else { ty }
    }

    pub fn decode(self, bytes: &[u8]) -> Result<Value> {
        match self.range {
            None if bytes.is_empty() => Ok(Value::Null),
            Some(range) if range.end - range.start == bytes.len() as u64 => {
                if self.text {
                    Ok(Value::Utf8(std::str::from_utf8(bytes).map_err(invalid)?.into()))
                } else {
                    Ok(Value::Binary(bytes.to_vec()))
                }
            }
            _ => Err(invalid("Point value bytes differ from their indexed length")),
        }
    }
}

impl PointValueIndex {
    pub fn columns(&self) -> impl Iterator<Item = &str> {
        self.columns.iter().map(|column| column.name.as_str())
    }

    pub fn contains(&self, name: &str) -> bool {
        self.columns.binary_search_by(|column| column.name.as_str().cmp(name)).is_ok()
    }

    pub fn get(&self, name: &str, page: usize, row: usize) -> Result<PointValue> {
        let column = self.columns.binary_search_by(|column| column.name.as_str().cmp(name))
            .map_err(|_| invalid("Point value column is absent"))?;
        let column = &self.columns[column];
        let start = row.checked_mul(8).ok_or_else(|| invalid("Point value ordinal overflows"))?;
        let entry = column.pages.get(page).and_then(|bytes| bytes.get(start..start.saturating_add(8)))
            .ok_or_else(|| invalid("Point value has no entry at this event ordinal"))?;
        Ok(PointValue { range: value_range(entry)?, text: column.text, nullable: column.nullable })
    }

    pub fn validate(&self, page_rows: &[u32], contains_range: impl Fn(&Range<u64>) -> bool) -> Result<()> {
        if self.columns.is_empty() || !self.columns.windows(2).all(|pair| pair[0].name < pair[1].name) {
            return Err(invalid("Invalid point value column directory"));
        }
        for column in &self.columns {
            if column.name.is_empty() || column.pages.len() != page_rows.len() {
                return Err(invalid("Point value pages differ from the run"));
            }
            for (page, rows) in column.pages.iter().zip(page_rows) {
                if page.len() as u64 != u64::from(*rows) * 8 {
                    return Err(invalid("Point value rows differ from their page"));
                }
                for entry in page.chunks_exact(8) {
                    if let Some(range) = value_range(entry)?
                        && !range.is_empty() && !contains_range(&range)
                    {
                        return Err(invalid("Point value is outside the complementary run"));
                    }
                }
            }
        }
        Ok(())
    }
}

fn value_range(entry: &[u8]) -> Result<Option<Range<u64>>> {
    let start = u32::from_le_bytes(entry[..4].try_into().expect("Point value offset width"));
    let length = u32::from_le_bytes(entry[4..].try_into().expect("Point value length width"));
    match (start, length) {
        (0, 0) => Ok(None),
        (0, _) => Err(invalid("A null point value has nonzero length")),
        (start, length) => {
            let start = u64::from(start - 1);
            Ok(Some(start..start + u64::from(length)))
        }
    }
}

pub fn build_point_value_index(
    source: Bytes, compact: &[String], limit: usize, memory: &Arc<MemoryBudget>,
) -> Result<Option<(PointValueIndex, Arc<MemoryReservation>)>> {
    if limit == 0 { return Ok(None); }
    let layout = inspect_file_reserved(&mut Cursor::new(source.as_ref()), |bytes| memory.reserve(bytes))?;
    if !layout.uncompressed { return Ok(None); }
    let _opening = memory.reserve(layout.opening_allocation_bound()?)?;
    let mut file = ArrowFile::from_inspected_buffer(Buffer::from(source.clone()), None, layout)?;
    let schema = file.schema();
    let Ok(operation) = schema.field_with_name("op") else { return Ok(None); };
    let DataType::Union(legs, UnionMode::Dense) = operation.data_type() else { return Ok(None); };
    let Some(fields) = legs.iter().find_map(|(_, field)| match field.data_type() {
        DataType::Struct(fields) if field.name() == "put" => Some(fields),
        _ => None,
    }) else { return Ok(None); };
    let mut index = PointValueIndex { columns: Vec::new() };
    let mut charge = memory.reserve(limit.saturating_mul(2))?;
    let mut bytes = 0usize;
    for field in fields {
        if compact.binary_search(field.name()).is_ok() { continue; }
        let logical = rtdb_columnar::from_field(field)?;
        let nullable = matches!(logical, LogicalType::Maybe(_));
        let logical = match &logical { LogicalType::Maybe(inner) => inner.as_ref(), logical => logical };
        let text = match (logical, field.data_type()) {
            (LogicalType::Scalar(ScalarType::Utf8), DataType::Utf8) => true,
            (LogicalType::Scalar(ScalarType::Binary), DataType::Binary) => false,
            _ => continue,
        };
        bytes = bytes.saturating_add(field.name().len().saturating_add(64));
        if bytes > limit { return Ok(None); }
        index.columns.push(PointValueColumn { name: field.name().clone(), text, pages: Vec::new(), nullable });
    }
    if index.columns.is_empty() { return Ok(None); }
    index.columns.sort_unstable_by(|left, right| left.name.cmp(&right.name));
    for page in 0..file.page_count() {
        let page_range = file.page_range(page)?;
        let _page = memory.reserve(file.page_allocation_bound(page)?)?;
        let batch = EventBatch::new(file.read_page(page)?)?;
        let width = batch.len().saturating_mul(8);
        bytes = bytes.saturating_add(width.saturating_add(32).saturating_mul(index.columns.len()));
        if bytes > limit { return Ok(None); }
        for column in &mut index.columns {
            let mut locations = Vec::with_capacity(width);
            for row in 0..batch.len() {
                let event = batch.borrow_event(row)?;
                let value = match event.put_column(&column.name) {
                    Some(PutColumn::Stored(_, array, offset)) if !array.is_null(offset) => {
                        Some(match column.text {
                            true => array.as_any().downcast_ref::<StringArray>().map(|array| array.value(offset).as_bytes()),
                            false => array.as_any().downcast_ref::<BinaryArray>().map(|array| array.value(offset)),
                        }.ok_or_else(|| invalid("Point value has a different Arrow type"))?)
                    }
                    Some(_) | None => None,
                };
                let location = match value {
                    None => (0u32, 0u32),
                    Some([]) => (1, 0),
                    Some(value) => {
                        let Some(start) = (value.as_ptr() as usize).checked_sub(source.as_ptr() as usize) else { return Ok(None); };
                        let end = start.saturating_add(value.len());
                        if (start as u64) < page_range.start || (end as u64) > page_range.end { return Ok(None); }
                        let Some(offset) = u32::try_from(start).ok().and_then(|start| start.checked_add(1)) else { return Ok(None); };
                        let Ok(length) = u32::try_from(value.len()) else { return Ok(None); };
                        (offset, length)
                    }
                };
                locations.extend_from_slice(&location.0.to_le_bytes());
                locations.extend_from_slice(&location.1.to_le_bytes());
            }
            column.pages.push(locations.into());
        }
    }
    if index.encoded_len() > limit { return Ok(None); }
    Arc::get_mut(&mut charge).expect("The point value index owns its reservation").shrink_to(bytes.saturating_mul(2))?;
    Ok(Some((index, charge)))
}

#[test]
fn point_value_ranges_name_the_original_bytes_at_each_event_ordinal() {
    use crate::data::{StoredEvent, StoredOperation, build_event_batch};
    use rtdb_types::{Iid, Interval, StructFields, Timestamp};

    let fields = StructFields::from([
        ("binary".into(), LogicalType::Scalar(ScalarType::Binary).maybe()),
        ("text".into(), LogicalType::Scalar(ScalarType::Utf8).maybe()),
    ]);
    let values = [
        (Value::Binary(vec![1, 2, 3]), Value::Utf8("text".into())),
        (Value::Null, Value::Utf8("".into())),
        (Value::Binary(vec![]), Value::Null),
    ];
    let events = values.iter().enumerate().map(|(row, (binary, text))| StoredEvent {
        position: None, origin: None, entity_key: None, iid: Iid([row as u8; 16]), commit_position: 0,
        system_from: Timestamp(10), valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::from([
            ("binary".into(), binary.clone()), ("text".into(), text.clone()),
        ])),
    }).collect::<Vec<_>>();
    let batch = build_event_batch(&events, Some(fields), None).unwrap();
    let file = Bytes::from(super::write_file(&batch.schema(), &[batch]).unwrap());
    let memory = MemoryBudget::new(1 << 20);
    let (index, _charge) = build_point_value_index(file.clone(), &[], 8192, &memory).unwrap().unwrap();
    index.validate(&[3], |range| range.end <= file.len() as u64).unwrap();
    assert!(index.validate(&[2], |_| true).is_err());
    assert!(index.validate(&[3], |_| false).is_err());
    for (row, (binary, text)) in values.into_iter().enumerate() {
        for (name, ty, expected) in [("binary", ScalarType::Binary, binary), ("text", ScalarType::Utf8, text)] {
            let value = index.get(name, 0, row).unwrap();
            assert_eq!(value.logical_type(), LogicalType::Scalar(ty).maybe());
            let bytes = value.range.as_ref().map_or(&[][..], |range| &file[range.start as usize..range.end as usize]);
            assert_eq!(value.decode(bytes).unwrap(), expected);
        }
    }
}
