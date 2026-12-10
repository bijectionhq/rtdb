use std::{collections::HashMap, sync::Arc};

use arrow_buffer::Buffer;
use arrow_ipc::{DictionaryBatch, MetadataVersion};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::FundedColumn;
use tonic::Status;

use super::status;

#[allow(deprecated)]
pub(super) fn field(schema: &Schema, id: i64) -> Option<&Field> {
    fn find(field: &Field, id: i64) -> Option<&Field> {
        if field.dict_id() == Some(id) { return Some(field); }
        find_child(field.data_type(), id)
    }

    fn find_child(data_type: &DataType, id: i64) -> Option<&Field> {
        match data_type {
            DataType::Struct(fields) => fields.iter().find_map(|field| find(field, id)),
            DataType::Union(fields, _) => fields.iter().find_map(|(_, field)| find(field, id)),
            DataType::List(field) | DataType::LargeList(field) | DataType::ListView(field)
            | DataType::LargeListView(field) | DataType::FixedSizeList(field, _) | DataType::Map(field, _)
            | DataType::RunEndEncoded(_, field) => find(field, id),
            DataType::Dictionary(_, values) => find_child(values, id),
            _ => None,
        }
    }

    schema.fields().iter().find_map(|field| find(field, id))
}

pub(super) fn decode(
    message: DictionaryBatch<'_>,
    schema: &Schema,
    dictionaries: &HashMap<i64, FundedColumn>,
    body: Bytes,
    body_charge: Option<Arc<MemoryReservation>>,
    version: &MetadataVersion,
    memory: &Arc<MemoryBudget>,
) -> Result<FundedColumn, Status> {
    let raw_body = Buffer::from(body);
    let (body, body_owner) = match body_charge {
        Some(reservation) => rtdb_columnar::ipc::fund_ipc_body(&raw_body, reservation, None),
        None => (raw_body, None),
    };
    rtdb_columnar::ipc::decode_funded_dictionary_values(
        &body,
        body_owner.as_ref(),
        message,
        schema,
        dictionaries,
        version,
        memory,
        None,
    )
    .map_err(status)
}

pub(super) fn append(
    current: &FundedColumn,
    incoming: &FundedColumn,
    memory: &Arc<MemoryBudget>,
) -> Result<FundedColumn, Status> {
    rtdb_columnar::kernel::concat(&[current, incoming], memory).map_err(status)
}
