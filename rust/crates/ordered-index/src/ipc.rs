use std::{collections::HashMap, sync::Arc};

use arrow_array::{Array, ArrayRef, ListArray, RecordBatch, StructArray};
use arrow_buffer::{Buffer, OffsetBuffer};
use arrow_ipc::{
    MessageHeader, MetadataVersion,
    writer::{IpcWriteOptions, StreamWriter},
};
use arrow_schema::Field;
#[cfg(test)]
use bytes::Bytes;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{FundedAllocation, FundedBatch, FundedColumn};
use rtdb_value::error::Result;

use super::format_error;

const BUFFER_ALIGNMENT: usize = std::mem::align_of::<i64>();
pub(super) const CONTINUATION: [u8; 4] = [0xff; 4];
const END: [u8; 8] = [0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0];

pub(super) fn encode(batch: &RecordBatch) -> Result<Vec<u8>> {
    let options = IpcWriteOptions::try_new(64, false, MetadataVersion::V5).map_err(format_error)?;
    let mut writer = StreamWriter::try_new_with_options(Vec::new(), batch.schema_ref(), options)
        .map_err(format_error)?;
    writer.write(batch).map_err(format_error)?;
    writer.into_inner().map_err(format_error)
}

#[cfg(test)]
pub(super) fn decode(bytes: Bytes, max_rows: usize, budget: &Arc<MemoryBudget>) -> Result<FundedBatch> {
    let (backing, owner) = rtdb_columnar::ipc::copy_into_funded_ipc_body(&bytes, budget, None)?;
    decode_buffer_funded(&backing, owner.as_ref(), max_rows, budget)
}

pub(super) fn decode_buffer_funded(
    bytes: &Buffer,
    backing_owner: Option<&Arc<FundedAllocation>>,
    max_rows: usize,
    budget: &Arc<MemoryBudget>,
) -> Result<FundedBatch> {
    let (schema_msg, tail) = message(bytes)?;
    if schema_msg.header_type() != MessageHeader::Schema || schema_msg.bodyLength() != 0 {
        return Err(invalid());
    }
    let fb_schema = schema_msg.header_as_schema().ok_or_else(invalid)?;
    if !fb_schema.endianness().equals_to_target_endianness() {
        return Err(invalid());
    }
    let schema = Arc::new(arrow_ipc::convert::fb_to_schema(fb_schema));

    let (data, tail) = message(tail)?;
    let record = data.header_as_record_batch().ok_or_else(invalid)?;
    let rows = usize::try_from(record.length()).map_err(format_error)?;
    let body_len = usize::try_from(data.bodyLength()).map_err(format_error)?;
    if rows == 0
        || rows > max_rows
        || tail.get(body_len..) != Some(END.as_slice())
        || record.compression().is_some()
        || record
            .variadicBufferCounts()
            .is_some_and(|counts| !counts.is_empty())
        || record.nodes().is_none_or(|nodes| {
            nodes.iter().any(|node| {
                let Ok(length) = usize::try_from(node.length()) else {
                    return true;
                };
                length > bytes.len() || !(0..=node.length()).contains(&node.null_count())
            })
        })
        || record.buffers().is_none_or(|buffers| {
            buffers.iter().any(|buffer| {
                buffer.offset() < 0
                    || buffer.offset() % BUFFER_ALIGNMENT as i64 != 0
                    || buffer.length() < 0
                    || buffer
                        .offset()
                        .checked_add(buffer.length())
                        .and_then(|end| usize::try_from(end).ok())
                        .is_none_or(|end| end > body_len)
            })
        })
    {
        return Err(invalid());
    }
    let body_start = bytes.len() - tail.len();
    let body = bytes.slice_with_length(body_start, body_len);
    rtdb_columnar::ipc::decode_funded_record_batch(
        &body,
        backing_owner,
        record,
        schema,
        &HashMap::new(),
        None,
        &MetadataVersion::V5,
        budget,
        None,
    )
    .map_err(|error| {
        if error.code == "rtdb/memory-budget-exceeded" {
            error
        } else {
            format_error(error)
        }
    })
}

fn message(bytes: &[u8]) -> Result<(arrow_ipc::Message<'_>, &[u8])> {
    if !bytes.starts_with(&CONTINUATION) {
        return Err(invalid());
    }
    let length = bytes.get(4..8).ok_or_else(invalid)?;
    let length = u32::from_le_bytes(length.try_into().map_err(format_error)?) as usize;
    let end = 8usize
        .checked_add(length)
        .filter(|end| *end <= bytes.len() && end.is_multiple_of(BUFFER_ALIGNMENT))
        .ok_or_else(invalid)?;
    let message = arrow_ipc::root_as_message(&bytes[8..end]).map_err(format_error)?;
    if message.version() != MetadataVersion::V5 {
        return Err(invalid());
    }
    Ok((message, &bytes[end..]))
}

pub(super) fn list(batch: RecordBatch) -> Result<ArrayRef> {
    let length = i32::try_from(batch.num_rows()).map_err(format_error)?;
    let values = StructArray::from(batch);
    let field = Arc::new(Field::new_list_field(values.data_type().clone(), false));
    let list = ListArray::try_new(
        field,
        OffsetBuffer::new(vec![0, length].into()),
        Arc::new(values),
        None,
    )
    .map_err(format_error)?;
    Ok(Arc::new(list))
}

pub(super) fn unlist_funded(column: &FundedColumn) -> Result<FundedBatch> {
    let list = column
        .array()
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(invalid)?;
    if list.len() != 1 || list.is_null(0) || list.value_offsets() != [0, list.values().len() as i32]
    {
        return Err(invalid());
    }
    let values = column.list_values().map_err(format_error)?;
    if values.array().null_count() != 0 {
        return Err(invalid());
    }
    values.struct_into_batch().map_err(format_error)
}

fn invalid() -> rtdb_value::error::Anomaly {
    format_error("Invalid ordered index Arrow IPC object")
}
