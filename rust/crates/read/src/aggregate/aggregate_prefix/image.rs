#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_schema::model::{F64, Value};
use rtdb_storage_encoding::index_key::OrderedField;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match field {
        OrderedField::Null => Value::Null,
        OrderedField::Bool(value) => Value::Bool(value),
        OrderedField::Int64(value) => Value::Int64(value),
        OrderedField::Float64(value) => Value::Float64(F64(value)),
        OrderedField::Utf8(value) => Value::Utf8(value),
        OrderedField::Binary(value) => Value::Binary(value),
        OrderedField::Timestamp(value) => Value::Timestamp(value),
        OrderedField::Id(value) => Value::Id(value),
    },
))]
pub(super) fn ordered_image(field: OrderedField) -> Value {
    match field {
        OrderedField::Null => Value::Null,
        OrderedField::Bool(value) => Value::Bool(value),
        OrderedField::Int64(value) => Value::Int64(value),
        OrderedField::Float64(value) => Value::Float64(F64(value)),
        OrderedField::Utf8(value) => Value::Utf8(value),
        OrderedField::Binary(value) => Value::Binary(value),
        OrderedField::Timestamp(value) => Value::Timestamp(value),
        OrderedField::Id(value) => Value::Id(value),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match id { Some(bytes) => Value::Id(bytes), None => Value::Null },
))]
pub(super) fn covered_id(id: Option<Vec<u8>>) -> Value {
    match id { None => Value::Null, Some(bytes) => Value::Id(bytes) }
}
