use std::{collections::BTreeMap, sync::Arc};

use arrow_buffer::Buffer;
use rtdb_arrow_ipc::{DictionaryBatch, MetadataVersion};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::FundedColumn;

use super::FlightDecodeError;

#[allow(deprecated)]
pub(super) fn field(schema: &Schema, id: i64) -> Option<&Field> {
    fn find(field: &Field, id: i64) -> Option<&Field> {
        if super::step::names_dictionary(field.dict_id(), id) { return Some(field); }
        find_child(field.data_type(), id)
    }

    fn first_match<'a>(mut fields: impl Iterator<Item = &'a Field>, id: i64) -> Option<&'a Field> {
        fields.find_map(|field| find(field, id))
    }

    fn find_child(data_type: &DataType, id: i64) -> Option<&Field> {
        match data_type {
            DataType::Struct(fields) => first_match(fields.iter().map(|field| field.as_ref()), id),
            DataType::Union(fields, _) => first_match(fields.iter().map(|(_, field)| field.as_ref()), id),
            DataType::List(field) | DataType::LargeList(field) | DataType::ListView(field)
            | DataType::LargeListView(field) | DataType::FixedSizeList(field, _) | DataType::Map(field, _)
            | DataType::RunEndEncoded(_, field) => find(field, id),
            DataType::Dictionary(_, values) => find_child(values, id),
            _ => None,
        }
    }

    first_match(schema.fields().iter().map(|field| field.as_ref()), id)
}

pub(super) fn decode(
    message: DictionaryBatch<'_>,
    schema: &Schema,
    dictionaries: &BTreeMap<i64, FundedColumn>,
    body: Bytes,
    body_charge: Option<Arc<MemoryReservation>>,
    version: &MetadataVersion,
    memory: &Arc<MemoryBudget>,
) -> Result<FundedColumn, FlightDecodeError> {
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
    .map_err(FlightDecodeError::Admission)
}

#[cfg(test)]
#[test]
#[allow(deprecated)]
fn dictionary_lookup_preserves_signed_ids_and_schema_order_across_lists() {
    let dictionary = |name, id| Field::new_dict(
        name, DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)), false, id, false,
    );
    let schema = Schema::new(vec![
        Field::new("plain", DataType::Int64, false),
        Field::new("items", DataType::List(Arc::new(dictionary("nested", -1))), false),
        dictionary("later", -1),
        dictionary("zero", 0),
    ]);
    assert_eq!(field(&schema, -1).unwrap().name(), "nested");
    assert_eq!(field(&schema, 0).unwrap().name(), "zero");
    assert!(field(&schema, 1).is_none());
    for (v5, delta) in [(false, false), (false, true), (true, true)] {
        assert!(!super::step::whole_dictionary(v5, delta));
    }
    assert!(super::step::whole_dictionary(true, false));
}
